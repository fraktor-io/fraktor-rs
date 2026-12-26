// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The flow of one connection of the `tcp` or the `tls-tcp` transport, between its stream and the peer: who sees
// which end of it, and which bytes get through.
//
// The input is what the stream sends, the output is what it receives. An outbound plain connection keeps the two
// apart: either side ends its own direction and still reads the other one (`halfClose = true`). An accepted plain
// connection closes as a whole when its stream ends or cancels (`halfClose = false`). With TLS the end of the input
// is not shown to the peer (`IgnoreComplete`), and the end of the peer ends everything. A failure on this side
// resets the connection, so the peer never takes it for an end.
//
// The end of a TLS peer is its `close_notify`. It counts at once, also when the peer keeps its transport open and
// waits for the answer.
//
// Left out: a stream that cancels its output under TLS. `TlsStage` has its own spec for it (`io_tls_impl.qnt`).
// Also left out: a connection that is still being opened, the bytes
// of the handshake, and the texts of the failures.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:122-157, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:244-265, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Tcp.scala:98-103, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Tcp.scala:214-238, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Tcp.scala:284-297, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Tcp.scala:332-345, stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:236-517, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:341-408, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:540-544, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:591-611, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:717-789
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:106-522, stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:915-960, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsSpec.scala:481-532
// Differences: none.
module remote_stream_connection_contract {
  // fraktor-added: bound of the connections in one run of the model.
  pure val MAX_CONNECTIONS = 6

  // fraktor-added: bound of the messages in each direction of a connection.
  pure val MAX_MESSAGES = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:131-153
  type Transport = Plain | Tls

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:236-243
  type Role = Outbound | Inbound

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:471-503
  type Input = InputIdle | InputRunning | InputEnded | InputCancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:443-466
  type Output = OutputIdle | OutputRunning | OutputCompleted | OutputFailed | OutputCancelled

  // fraktor-added: what the peer has seen of this side. `PeerGone` is a peer that was never there, or that has reset the connection.
  type Peer = PeerGone | PeerConnected | PeerSeesEnd | PeerSeesReset

  // fraktor-added: what the stream and the peer of the current connection can see.
  type State = {
    transport: Transport,
    role: Role,
    input: Input,
    output: Output,
    peer: Peer,
    peerEnded: bool,
    sent: int,
    received: int,
    connections: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:122-157
  pure val initial: State = {
    transport: Plain,
    role: Outbound,
    input: InputIdle,
    output: OutputIdle,
    peer: PeerGone,
    peerEnded: false,
    sent: 0,
    received: 0,
    connections: 0,
  }

  // fraktor-added: neither direction of the flow is in use, so its stream has ended.
  pure def isOver(s: State): bool = s.input != InputRunning and s.output != OutputRunning

  // fraktor-added: the state after a new connection, which the peer has answered.
  pure def opened(s: State, transport: Transport, role: Role): State = {
    transport: transport,
    role: role,
    input: InputRunning,
    output: OutputRunning,
    peer: PeerConnected,
    peerEnded: false,
    sent: 0,
    received: 0,
    connections: s.connections + 1,
  }

  // fraktor-added: the state after a connection that never carried a message.
  pure def refused(s: State, transport: Transport, role: Role, peer: Peer): State = {
    ...opened(s, transport, role),
    input: InputCancelled,
    output: OutputFailed,
    peer: peer,
  }

  // fraktor-added: an output that still runs ends as `last`. Any other one has ended before.
  pure def outputEnds(output: Output, last: Output): Output = if (output == OutputRunning) last else output

  // fraktor-added: an input that still runs is cancelled. Any other one has ended before.
  pure def inputStops(input: Input): Input = if (input == InputRunning) InputCancelled else input

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:403-421
  pure def finished(s: State): State =
    if (s.transport == Tls) { ...s, input: InputEnded }
    else {
      ...s,
      input: InputEnded,
      output: if (s.role == Inbound or s.peerEnded) outputEnds(s.output, OutputCompleted) else s.output,
      peer: PeerSeesEnd,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:395-397
  pure def peerFinished(s: State): State =
    if (s.transport == Tls) {
      ...s,
      input: inputStops(s.input),
      output: outputEnds(s.output, OutputCompleted),
      peer: PeerSeesEnd,
      peerEnded: true,
    }
    else { ...s, output: outputEnds(s.output, OutputCompleted), peerEnded: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:393-394
  pure def peerLost(s: State): State = {
    ...s,
    input: inputStops(s.input),
    output: outputEnds(s.output, OutputFailed),
    peer: PeerGone,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:491-501
  pure def failed(s: State): State = {
    ...s,
    input: InputEnded,
    output: outputEnds(s.output, OutputFailed),
    peer: PeerSeesReset,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:426-441
  pure def cancelled(s: State): State =
    if (s.role == Inbound) { ...s, input: InputCancelled, output: OutputCancelled, peer: PeerSeesEnd }
    else { ...s, output: OutputCancelled }

  // fraktor-added: the peer can still end or reset its connection.
  pure def isPeerActive(s: State): bool =
    s.peer.in(Set(PeerConnected, PeerSeesEnd)) and not(s.peerEnded) and not(isOver(s))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:122-157
  action init: bool = state' = initial

  // fraktor-added: a new connection after the last one is over. `after` gives its first state.
  action attempt(after: (State, Transport, Role) => State): bool = {
    nondet transport = Set(Plain, Tls).oneOf()
    nondet role = Set(Outbound, Inbound).oneOf()
    all {
      isOver(state),
      state.connections < MAX_CONNECTIONS,
      state' = after(state, transport, role),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:316-331
  action connect: bool = attempt((s, transport, role) => opened(s, transport, role))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:314-315
  action refuseConnection: bool = {
    nondet transport = Set(Plain, Tls).oneOf()
    all {
      isOver(state),
      state.connections < MAX_CONNECTIONS,
      state' = refused(state, transport, Outbound, PeerGone),
    }
  }

  // fraktor-added: a session that the engine provider refuses. `after` gives the state it leaves.
  action attemptSession(after: (State, Role) => State): bool = {
    nondet role = Set(Outbound, Inbound).oneOf()
    all {
      isOver(state),
      state.connections < MAX_CONNECTIONS,
      state' = after(state, role),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsSpec.scala:510-532
  action refuseSession: bool = attemptSession((s, role) => refused(s, Tls, role, PeerSeesReset))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:471-486
  action send: bool = all {
    state.input == InputRunning,
    state.sent < MAX_MESSAGES,
    state' = { ...state, sent: state.sent + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:357-360
  action receive: bool = all {
    state.output == OutputRunning,
    not(state.peerEnded),
    state.received < MAX_MESSAGES,
    state' = { ...state, received: state.received + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:488-489
  action finish: bool = all { state.input == InputRunning, state' = finished(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:175-345
  action peerFinish: bool = all { isPeerActive(state), state' = peerFinished(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:540-544
  action peerCloseNotify: bool = all {
    state.transport == Tls,
    isPeerActive(state),
    state' = peerFinished(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:410-430
  action peerReset: bool = all { isPeerActive(state), state' = peerLost(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:491-501
  action failInput: bool = all { state.input == InputRunning, state' = failed(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:448-459
  action cancel: bool = all {
    state.transport == Plain,
    state.output == OutputRunning,
    state' = cancelled(state),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    connect, refuseConnection, refuseSession, send, receive, finish, peerFinish, peerCloseNotify, peerReset,
    failInput, cancel,
  }

  // fraktor-added: negative control, an outbound connection that stops reading when its stream ends.
  action mutantCloseOnFinish: bool = all {
    state.transport == Plain, state.role == Outbound, state.input == InputRunning, state.output == OutputRunning,
    state' = { ...finished(state), output: OutputCompleted },
  }

  // fraktor-added: negative control, an accepted connection that goes on reading when its stream ends.
  action mutantHalfCloseInbound: bool = all {
    state.transport == Plain, state.role == Inbound, state.input == InputRunning, state.output == OutputRunning,
    state' = { ...finished(state), output: OutputRunning },
  }

  // fraktor-added: negative control, a TLS connection that tells its peer about the end of the stream.
  action mutantShowTlsFinish: bool = all {
    state.transport == Tls, state.input == InputRunning,
    state' = { ...finished(state), peer: PeerSeesEnd },
  }

  // fraktor-added: negative control, a session that opens although the engine provider refuses it.
  action mutantTakeRefusedSession: bool = 
    attemptSession((s, role) => opened(s, Tls, role))

  // fraktor-added: negative control, a refused connection that looks like one the peer has ended.
  action mutantCompleteUnopened: bool = all {
    isOver(state), state.connections < MAX_CONNECTIONS,
    state' = { ...refused(state, Plain, Outbound, PeerGone), output: OutputCompleted },
  }

  // fraktor-added: negative control, a failure of the stream that the peer takes for an end.
  action mutantFailAsEnd: bool = all {
    state.input == InputRunning,
    state' = { ...failed(state), peer: PeerSeesEnd },
  }

  // fraktor-added: negative control, a reset of the peer that the stream takes for an end.
  action mutantResetAsEnd: bool = all {
    isPeerActive(state), state.output == OutputRunning,
    state' = { ...peerLost(state), output: OutputCompleted },
  }

  // fraktor-added: negative control, a plain connection that stops sending when its peer ends.
  action mutantCloseOnPeerEnd: bool = all {
    state.transport == Plain, state.input == InputRunning, isPeerActive(state),
    state' = { ...peerFinished(state), input: InputCancelled },
  }

  // fraktor-added: negative control, an outbound connection that stops sending when its stream stops reading.
  action mutantCloseOnCancel: bool = all {
    state.transport == Plain, state.role == Outbound, state.input == InputRunning, state.output == OutputRunning,
    state' = { ...cancelled(state), input: InputCancelled, peer: PeerSeesEnd },
  }

  // fraktor-added: negative control, a message that does not reach the stream.
  action mutantLoseMessage: bool = all {
    state.output == OutputRunning, not(state.peerEnded),
    state' = state,
  }

  // fraktor-added: negative control, a `close_notify` that counts only when the transport ends.
  action mutantIgnoreCloseNotify: bool = all {
    state.transport == Tls, state.input == InputRunning, state.output == OutputRunning, isPeerActive(state),
    state' = { ...state, peerEnded: true },
  }

  // fraktor-added: the walks of `mutantCloseOnFinish`. `peerReset` makes room for the next connection.
  action mutantStepCloseOnFinish: bool = any { peerReset, connect, mutantCloseOnFinish }

  // fraktor-added: the walks of `mutantHalfCloseInbound`. `peerReset` makes room for the next connection.
  action mutantStepHalfCloseInbound: bool = any { peerReset, connect, mutantHalfCloseInbound }

  // fraktor-added: the walks of `mutantShowTlsFinish`. `peerReset` makes room for the next connection.
  action mutantStepShowTlsFinish: bool = any { peerReset, connect, mutantShowTlsFinish }

  // fraktor-added: the walks of `mutantTakeRefusedSession`. `peerReset` makes room for the next connection.
  action mutantStepTakeRefusedSession: bool = any { peerReset, failInput, mutantTakeRefusedSession }

  // fraktor-added: the walks of `mutantCompleteUnopened`. `peerReset` makes room for the next connection.
  action mutantStepCompleteUnopened: bool = any { peerReset, mutantCompleteUnopened }

  // fraktor-added: the walks of `mutantFailAsEnd`. `peerReset` makes room for the next connection.
  action mutantStepFailAsEnd: bool = any { peerReset, connect, mutantFailAsEnd }

  // fraktor-added: the walks of `mutantResetAsEnd`. `peerReset` makes room for the next connection.
  action mutantStepResetAsEnd: bool = any { peerReset, connect, mutantResetAsEnd }

  // fraktor-added: the walks of `mutantCloseOnPeerEnd`. `peerReset` makes room for the next connection.
  action mutantStepCloseOnPeerEnd: bool = any { peerReset, connect, mutantCloseOnPeerEnd }

  // fraktor-added: the walks of `mutantCloseOnCancel`. `peerReset` makes room for the next connection.
  action mutantStepCloseOnCancel: bool = any { peerReset, connect, mutantCloseOnCancel }

  // fraktor-added: the walks of `mutantLoseMessage`. `peerReset` makes room for the next connection.
  action mutantStepLoseMessage: bool = any { peerReset, connect, mutantLoseMessage }

  // fraktor-added: the walks of `mutantIgnoreCloseNotify`. `failInput` makes room for the next connection.
  action mutantStepIgnoreCloseNotify: bool = any { failInput, connect, mutantIgnoreCloseNotify }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:491-501
  val failuresAreNoEnds: bool = and {
    state.peer == PeerSeesReset implies state.output != OutputRunning,
    state.output == OutputFailed implies state.peer.in(Set(PeerGone, PeerSeesReset)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:403-420
  val plainEndsAreShown: bool =
    (state.transport == Plain and state.input == InputEnded) implies state.peer != PeerConnected

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Tcp.scala:284-297
  val tlsEndsWithThePeer: bool =
    (state.transport == Tls and state.peer == PeerSeesEnd) implies state.peerEnded

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:341-347
  val tlsAnswersThePeer: bool =
    (state.transport == Tls and state.peerEnded) implies (state.peer != PeerConnected and isOver(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:357-360
  val completedOutputsHaveACause: bool =
    state.output == OutputCompleted implies (state.peerEnded or (state.role == Inbound and state.input == InputEnded))

  // fraktor-added: the rules above together.
  val invariant: bool = and {
    failuresAreNoEnds,
    plainEndsAreShown,
    tlsEndsWithThePeer,
    tlsAnswersThePeer,
    completedOutputsHaveACause,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:175-205
  run halfCloseTest = init
    .then(state' = opened(state, Plain, Outbound))
    .then(send).then(finish)
    .expect(state.peer == PeerSeesEnd and state.output == OutputRunning and invariant)
    .then(receive).then(peerFinish)
    .expect(state.output == OutputCompleted and state.received == 1 and isOver(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:241-276
  run sendAfterPeerEndTest = init
    .then(state' = opened(state, Plain, Outbound))
    .then(peerFinish).then(send)
    .expect(state.output == OutputCompleted and state.sent == 1 and state.peer == PeerConnected and invariant)
    .then(finish).expect(state.peer == PeerSeesEnd and isOver(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:251-265
  run closeAcceptedConnectionTest = init
    .then(state' = opened(state, Plain, Inbound))
    .then(finish)
    .expect(state.output == OutputCompleted and state.peer == PeerSeesEnd and isOver(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:251-265
  run cancelAcceptedConnectionTest = init
    .then(state' = opened(state, Plain, Inbound))
    .then(cancel)
    .expect(state.input == InputCancelled and state.peer == PeerSeesEnd and isOver(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:426-441
  run sendAfterCancelTest = init
    .then(state' = opened(state, Plain, Outbound))
    .then(cancel).then(send)
    .expect(state.sent == 1 and state.peer == PeerConnected and invariant)
    .then(finish).expect(state.peer == PeerSeesEnd and isOver(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:398-408
  run keepReadingWithTlsTest = init
    .then(state' = opened(state, Tls, Outbound))
    .then(finish)
    .expect(state.peer == PeerConnected and state.output == OutputRunning and invariant)
    .then(receive).then(peerFinish)
    .expect(state.received == 1 and state.output == OutputCompleted and isOver(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:341-357
  run peerEndsTlsTest = init
    .then(state' = opened(state, Tls, Inbound))
    .then(peerFinish)
    .expect(state.input == InputCancelled and state.peer == PeerSeesEnd and isOver(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:540-544
  run answerCloseNotifyTest = init
    .then(state' = opened(state, Tls, Outbound))
    .then(finish).then(peerCloseNotify)
    .expect(state.output == OutputCompleted and state.peer == PeerSeesEnd and isOver(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:591-611
  run refusedSessionTest = init
    .then(state' = refused(state, Tls, Inbound, PeerSeesReset))
    .expect(state.output == OutputFailed and isOver(state) and invariant)
    .then(connect).expect(state.output == OutputRunning and state.connections == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:162-174
  run refusedConnectionTest = init
    .then(refuseConnection)
    .expect(state.output == OutputFailed and state.peer == PeerGone and isOver(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:410-430
  run peerResetTest = init
    .then(state' = opened(state, Plain, Outbound))
    .then(finish).then(peerReset)
    .expect(state.output == OutputFailed and state.input == InputEnded and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:491-501
  run failureResetsTest = init
    .then(state' = opened(state, Tls, Outbound))
    .then(failInput)
    .expect(state.peer == PeerSeesReset and state.output == OutputFailed and invariant)

  // fraktor-added: the negative control breaks `failuresAreNoEnds`.
  run mutantFailAsEndTest = init
    .then(state' = opened(state, Tls, Outbound))
    .then(mutantFailAsEnd).expect(not(failuresAreNoEnds))

  // fraktor-added: the negative control breaks `tlsEndsWithThePeer` and no other rule.
  run mutantShowTlsFinishTest = init
    .then(state' = opened(state, Tls, Outbound))
    .then(mutantShowTlsFinish)
    .expect(not(tlsEndsWithThePeer) and failuresAreNoEnds and plainEndsAreShown and completedOutputsHaveACause)

  // fraktor-added: the negative control breaks `tlsAnswersThePeer` and no other rule.
  run mutantIgnoreCloseNotifyTest = init
    .then(state' = opened(state, Tls, Inbound))
    .then(mutantIgnoreCloseNotify)
    .expect(and {
      not(tlsAnswersThePeer),
      failuresAreNoEnds,
      plainEndsAreShown,
      tlsEndsWithThePeer,
      completedOutputsHaveACause,
    })

  // fraktor-added: the negative control breaks `completedOutputsHaveACause` and no other rule.
  run mutantCloseOnFinishTest = init
    .then(state' = opened(state, Plain, Outbound))
    .then(mutantCloseOnFinish)
    .expect(not(completedOutputsHaveACause) and failuresAreNoEnds and plainEndsAreShown and tlsEndsWithThePeer)
}
